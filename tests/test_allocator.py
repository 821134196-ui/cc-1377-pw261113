"""分配器逻辑测试：用假探测函数验证按需探测、在途去重与样本融合。"""

import asyncio
import unittest

from multiegress import ConnectionAllocator, build_estimator


class FakeClock:
    def __init__(self) -> None:
        self.t = 0.0

    def advance(self, dt: float) -> None:
        self.t += dt

    def __call__(self) -> float:
        return self.t


def run(coro):
    return asyncio.run(coro)


class TestAllocatorFusion(unittest.TestCase):
    def test_cold_start_probes_all_unknown_paths_once(self):
        clock = FakeClock()
        calls: list[str] = []

        async def fake_probe(path):
            calls.append(path)
            await asyncio.sleep(0)
            return (0.05 if path == "p2" else 0.10, True)

        async def scenario():
            est = build_estimator("fusion")
            alloc = ConnectionAllocator(
                ["p1", "p2", "p3"], est, fake_probe,
                probe_ttl=3.0, connect_ttl=2.0, tick=10.0, clock=clock,
            )
            chosen = await alloc.acquire()  # 冷启动：三条路径全部未知
            self.assertEqual(sorted(calls), ["p1", "p2", "p3"])
            self.assertEqual(alloc.probe_count, 3)
            self.assertEqual(chosen, "p2")  # 探测后选真实最低延迟
            chosen2 = await alloc.acquire()
            self.assertEqual(chosen2, "p2")  # 样本新鲜，无额外探测
            self.assertEqual(alloc.probe_count, 3)

        run(scenario())

    def test_expired_paths_trigger_on_demand_probe(self):
        clock = FakeClock()
        calls: list[str] = []

        async def fake_probe(path):
            calls.append((path, clock.t))
            await asyncio.sleep(0)
            lat = {"p1": 0.09, "p2": 0.03}
            return (lat[path], True)

        async def scenario():
            est = build_estimator("fusion")
            alloc = ConnectionAllocator(
                ["p1", "p2"], est, fake_probe,
                probe_ttl=3.0, connect_ttl=2.0, tick=10.0, clock=clock,
            )
            first = await alloc.acquire()
            self.assertEqual(first, "p2")
            n_after_cold = alloc.probe_count

            # 连接样本持续上报，期间不会补探
            for _ in range(3):
                clock.advance(0.5)
                alloc.release(first, rtt=0.03, total_dur=0.05, success=True)
            self.assertEqual(alloc.probe_count, n_after_cold)

            # 长时间空闲，所有样本过期
            clock.advance(5.0)
            self.assertTrue(est.is_unknown("p1", clock()))
            self.assertTrue(est.is_unknown("p2", clock()))
            chosen = await alloc.acquire()  # 必须先按需探测再选
            self.assertGreater(alloc.probe_count, n_after_cold)
            self.assertEqual(chosen, "p2")

        run(scenario())

    def test_inflight_probe_dedup(self):
        clock = FakeClock()
        active = 0
        max_active = 0

        async def fake_probe(path):
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            await asyncio.sleep(0.02)
            active -= 1
            return (0.05, True)

        async def scenario():
            est = build_estimator("fusion")
            alloc = ConnectionAllocator(
                ["p1"], est, fake_probe, probe_ttl=3.0,
                connect_ttl=2.0, tick=10.0, clock=clock,
            )
            # 同一路径并发触发两次探测，第二次必须复用在途 future
            f1 = asyncio.create_task(alloc._do_probe("p1"))
            await asyncio.sleep(0.005)
            f2 = asyncio.create_task(alloc._do_probe("p1"))
            s1, s2 = await asyncio.gather(f1, f2)
            self.assertEqual(alloc.probe_count, 1)
            self.assertEqual(s1, s2)
            self.assertEqual(max_active, 1)

        run(scenario())


class TestFusionFallback(unittest.TestCase):
    def test_all_unknown_after_failed_probes_round_robin(self):
        # 探测全部失败且失败 TTL 过期后，没有任何有效评分 -> 轮询兜底而非卡死
        clock = FakeClock()

        async def failing_probe(path):
            return (1.0, False)

        async def scenario():
            est = build_estimator("fusion", failure_ttl=0.3)
            alloc = ConnectionAllocator(
                ["p1", "p2"], est, failing_probe,
                probe_ttl=1.0, connect_ttl=1.0, failure_ttl=0.3,
                tick=10.0, clock=clock,
            )
            # 冷启动按需探测，但探测全部失败
            first = await alloc.acquire()
            self.assertIn(first, ("p1", "p2"))
            clock.advance(1.0)  # 越过失败 TTL，所有样本失效
            choices = []
            for _ in range(4):
                clock.advance(0.5)  # 每次决策都在失败 TTL 之外，触发重新探测
                choices.append(await alloc.acquire())
            self.assertEqual(set(choices), {"p1", "p2"})  # 轮询兜底，持续可用

        run(scenario())


class TestAllocatorBaseline(unittest.TestCase):
    def test_never_on_demand_probes(self):
        clock = FakeClock()

        async def fake_probe(path):
            return (0.05, True)

        async def scenario():
            est = build_estimator("baseline")
            alloc = ConnectionAllocator(
                ["p1", "p2"], est, fake_probe, tick=10.0, clock=clock,
            )
            # 朴素策略冷启动不补探：无评分时直接轮询
            chosen = await alloc.acquire()
            self.assertEqual(alloc.probe_count, 0)
            self.assertIn(chosen, ("p1", "p2"))
            clock.advance(60.0)
            chosen2 = await alloc.acquire()  # 再老的 EWMA 也不算未知
            self.assertEqual(alloc.probe_count, 0)
            self.assertIn(chosen2, ("p1", "p2"))

        run(scenario())


if __name__ == "__main__":
    unittest.main()
