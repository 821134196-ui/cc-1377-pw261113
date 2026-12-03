"""实验驱动器：把分配器放进真实 TCP 拓扑里跑完整场景并统计。

真值预言机（oracle）：任何决策时刻，用 DelayModel.current_latency()
取每条在线出口的真实延迟，最优出口即 oracle 选择。分配器的选择与
oracle 不一致（差距超过 epsilon，消除抖动边界翻转）即记一次选择错误；
选到正在下线的出口同样记错误。
"""

from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass, field

from harness import OriginServer, PathProxySet, request_once
from multiegress import ConnectionAllocator, build_estimator

# 判定错误的延迟差阈值：小于该差距视为并列，不算选错
ERROR_EPSILON = 0.015


@dataclass
class RunStats:
    strategy: str
    scenario: str
    requests: int = 0
    selection_errors: int = 0
    probes: int = 0
    connection_failures: int = 0
    selections: dict[str, int] = field(default_factory=dict)
    first_correct_at: float | None = None
    # 场景专用：流量恢复后第一次选对的时刻（相对恢复点）
    recovery_correct_delay: float | None = None
    error_timeline: list[tuple[float, str, str]] = field(default_factory=list)

    @property
    def error_rate(self) -> float:
        return self.selection_errors / self.requests if self.requests else 0.0


def _oracle_best(models, elapsed: float) -> tuple[str | None, dict[str, float]]:
    latencies = {}
    for p, m in models.items():
        if m.is_down(elapsed):
            continue
        latencies[p] = m.current_latency(elapsed)
    if not latencies:
        return None, latencies
    best = min(latencies, key=latencies.get)
    return best, latencies


async def run_scenario(scenario, strategy: str, max_requests: int | None = None) -> RunStats:
    rng = random.Random(scenario.seed)
    origin = OriginServer()
    origin_port = await origin.start()
    try:
        proxy_set = PathProxySet(scenario.models, "127.0.0.1", origin_port)
        ports = await proxy_set.start()
        t0 = asyncio.get_running_loop().time()

        async def probe_fn(path: str) -> tuple[float, bool]:
            out = await request_once(ports[path], path, timeout=1.0)
            return out.rtt, out.success

        estimator = build_estimator(strategy)
        allocator = ConnectionAllocator(
            list(scenario.models), estimator, probe_fn,
            probe_ttl=getattr(estimator, "probe_ttl", 3.0),
            connect_ttl=getattr(estimator, "connect_ttl", 2.0),
            failure_ttl=getattr(estimator, "failure_ttl", 0.8),
        )
        await allocator.start()
        stats = RunStats(strategy=strategy, scenario=scenario.name)
        try:
            elapsed = 0.0
            done = 0
            # 固定请求数模式下放宽墙钟上限：慢读停顿会拉长墙钟，
            # 但两种策略必须跑满相同的决策点数才能公平对比。
            time_cap = scenario.duration * (3.0 if max_requests is not None else 1.0)
            while elapsed < time_cap and (
                max_requests is None or done < max_requests
            ):
                await asyncio.sleep(scenario.interval)
                elapsed = asyncio.get_running_loop().time() - t0
                if scenario.pause_window:
                    lo, hi = scenario.pause_window
                    if lo <= elapsed < hi:
                        continue  # 空闲路径：没有任何新连接样本

                chosen = await allocator.acquire()
                best, latencies = _oracle_best(scenario.models, elapsed)
                done += 1

                stats.requests += 1
                stats.selections[chosen] = stats.selections.get(chosen, 0) + 1

                if best is None or chosen not in latencies or (
                    latencies[chosen] > latencies[best] + ERROR_EPSILON
                ):
                    stats.selection_errors += 1
                    stats.error_timeline.append((elapsed, chosen, best or "-"))
                elif stats.first_correct_at is None:
                    stats.first_correct_at = elapsed

                # 空闲恢复专项：恢复窗口后第一次选对的延迟
                if scenario.pause_window and stats.recovery_correct_delay is None:
                    resume_at = scenario.pause_window[1]
                    if elapsed >= resume_at and chosen == best and best is not None:
                        stats.recovery_correct_delay = elapsed - resume_at

                slow = (
                    chosen in scenario.slow_read_paths
                    and elapsed >= scenario.slow_read_start
                    and rng.random() < scenario.slow_read_prob
                )
                outcome = await request_once(ports[chosen], chosen, slow_read=slow)
                if not outcome.success:
                    stats.connection_failures += 1
                allocator.release(chosen, outcome.rtt, outcome.total_dur, outcome.success)

            stats.probes = allocator.probe_count
            return stats
        finally:
            await allocator.stop()
            await proxy_set.stop()
    finally:
        await origin.stop()
