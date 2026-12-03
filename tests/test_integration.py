"""端到端集成测试：真实 loopback TCP 连接 + 可变延迟代理。

只跑缩小版场景，验证整条链路（选择 -> 连接 -> TTFB/总时长 -> 回传 -> 再选择）
在真实 socket 上成立，并断言两个核心论点：
1. 慢读者场景下融合策略的错误次数显著少于朴素策略
2. 所有出口失败时系统仍可用（轮询兜底，不抛异常）
"""

import asyncio
import unittest

from experiment.runner import run_scenario
from experiment.scenarios import slow_reader, cold_start
from harness import DelayModel, OriginServer, PathProxySet, request_once
from multiegress import ConnectionAllocator, build_estimator


class TestRealTCPHarness(unittest.TestCase):
    def test_proxy_refuses_connection_when_down(self):
        async def scenario():
            origin = OriginServer()
            port_origin = await origin.start()
            try:
                model = DelayModel("p1", base=0.01, down_windows=[(0.0, 10.0)])
                proxies = PathProxySet({"p1": model}, "127.0.0.1", port_origin)
                ports = await proxies.start()
                try:
                    out = await request_once(ports["p1"], "p1", timeout=0.5)
                    self.assertFalse(out.success)
                finally:
                    await proxies.stop()
            finally:
                await origin.stop()

        asyncio.run(scenario())

    def test_variable_latency_reflected_in_rtt(self):
        async def scenario():
            origin = OriginServer()
            port_origin = await origin.start()
            try:
                fast = DelayModel("fast", base=0.01, seed=1, jitter_sigma=0.0)
                slow = DelayModel("slow", base=0.12, seed=2, jitter_sigma=0.0)
                proxies = PathProxySet(
                    {"fast": fast, "slow": slow}, "127.0.0.1", port_origin
                )
                ports = await proxies.start()
                try:
                    rtts_fast, rtts_slow = [], []
                    for _ in range(5):
                        a = await request_once(ports["fast"], "fast", timeout=1.0)
                        b = await request_once(ports["slow"], "slow", timeout=1.0)
                        self.assertTrue(a.success and b.success)
                        rtts_fast.append(a.rtt)
                        rtts_slow.append(b.rtt)
                    self.assertLess(sum(rtts_fast) / 5, sum(rtts_slow) / 5)
                finally:
                    await proxies.stop()
            finally:
                await origin.stop()

        asyncio.run(scenario())

    def test_slow_reader_end_to_end_fusion_wins(self):
        async def scenario():
            # 固定请求数驱动，保证两种策略面对同样数量的决策点
            n = 24
            stats_base = await run_scenario(slow_reader(), "baseline", max_requests=n)
            stats_fusion = await run_scenario(slow_reader(), "fusion", max_requests=n)
            self.assertEqual(stats_base.requests, n)
            self.assertEqual(stats_fusion.requests, n)
            # 朴素策略被 total_dur 污染，融合策略靠 TTFB 保持正确
            self.assertLess(stats_fusion.selection_errors, stats_base.selection_errors)

        asyncio.run(scenario())

    def test_cold_start_runs_and_selects(self):
        async def scenario():
            sc = cold_start()
            sc.duration = 4.0
            for strategy in ("baseline", "fusion"):
                stats = await run_scenario(sc, strategy)
                self.assertGreater(stats.requests, 5)
                self.assertEqual(
                    stats.requests,
                    sum(stats.selections.values()),
                )

        asyncio.run(scenario())

    def test_all_paths_down_falls_back_to_round_robin(self):
        async def scenario():
            origin = OriginServer()
            port_origin = await origin.start()
            try:
                models = {
                    "p1": DelayModel("p1", base=0.02, down_windows=[(0.0, 100.0)]),
                    "p2": DelayModel("p2", base=0.02, down_windows=[(0.0, 100.0)]),
                }
                proxies = PathProxySet(models, "127.0.0.1", port_origin)
                ports = await proxies.start()
                try:
                    async def probe_fn(path):
                        out = await request_once(ports[path], path, timeout=0.3)
                        return out.rtt, out.success

                    est = build_estimator("fusion")
                    alloc = ConnectionAllocator(
                        ["p1", "p2"], est, probe_fn,
                        probe_ttl=1.0, connect_ttl=1.0, failure_ttl=0.3,
                    )
                    # 所有探测与连接都失败时，分配器仍持续返回合法出口、不抛异常
                    for _ in range(4):
                        chosen = await alloc.acquire()
                        self.assertIn(chosen, ("p1", "p2"))
                        alloc.release(chosen, rtt=1.0, total_dur=1.0, success=False)
                    self.assertGreaterEqual(alloc.probe_count, 2)  # 冷启动确实探过
                finally:
                    await proxies.stop()
            finally:
                await origin.stop()

        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main()
