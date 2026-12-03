"""估算策略的确定性单元测试（注入假时钟，不触碰网络）。"""

import unittest

from multiegress.estimators import BaselineEstimator, TTLFusionEstimator
from multiegress.samples import FAILURE_PENALTY, SOURCE_CONNECT, SOURCE_PROBE, Sample


class FakeClock:
    def __init__(self) -> None:
        self.t = 0.0

    def advance(self, dt: float) -> None:
        self.t += dt

    def __call__(self) -> float:
        return self.t


def make_sample(path, ts, rtt, success=True, source=SOURCE_CONNECT,
                ttl=2.0, total_dur=None) -> Sample:
    return Sample(path, ts, rtt, success, source, ttl, total_dur)


class TestTTLFusion(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.est = TTLFusionEstimator(
            probe_ttl=3.0, connect_ttl=2.0, failure_ttl=0.8, probe_interval=2.5
        )

    def test_expired_sample_excluded(self):
        # 新鲜时 p1 极低延迟；过期后不得再凭这个低时延参与选择
        self.est.record(make_sample("p1", 0.0, 0.01, ttl=2.0))
        self.est.record(make_sample("p2", 0.0, 0.10, ttl=2.0))
        self.clock.advance(1.0)
        self.assertIsNotNone(self.est.score("p1", self.clock()))
        self.clock.advance(1.1)  # 超过 2s TTL
        self.assertIsNone(self.est.score("p1", self.clock()))
        self.assertTrue(self.est.is_unknown("p1", self.clock()))

    def test_never_seen_is_unknown(self):
        self.assertTrue(self.est.is_unknown("pX", self.clock()))
        self.assertIsNone(self.est.score("pX", self.clock()))

    def test_fresh_sample_picks_low_latency(self):
        self.est.record(make_sample("p1", 0.0, 0.08))
        self.est.record(make_sample("p2", 0.0, 0.02))
        self.est.record(make_sample("p3", 0.0, 0.12))
        scores = {p: self.est.score(p, 0.0) for p in ("p1", "p2", "p3")}
        self.assertEqual(min(scores, key=scores.get), "p2")

    def test_failure_short_ttl_expires_fast(self):
        # 只有失败证据时出口被视为未知（排除出排名），失败短 TTL 保证快速再评估
        self.est.record(make_sample("p1", 0.0, FAILURE_PENALTY, success=False, ttl=0.8))
        self.assertTrue(self.est.is_unknown("p1", 0.5))
        self.clock.advance(0.9)
        self.assertTrue(self.est.is_unknown("p1", self.clock()))
        # 恢复后新的成功样本立刻生效
        self.est.record(make_sample("p1", self.clock(), 0.03, ttl=2.0))
        self.assertAlmostEqual(self.est.score("p1", self.clock()), 0.03, delta=0.01)

    def test_adaptive_probe_skips_busy_path(self):
        # 有新鲜连接样本的路径不应重复探测
        self.est.note_probe_scheduled("p1", 0.0)
        self.clock.advance(2.6)  # 超过 probe_interval
        self.assertTrue(self.est.needs_probe("p1", self.clock()))  # 空闲，需要补探
        self.est.record(make_sample("p1", self.clock(), 0.05, ttl=2.0))
        self.assertFalse(self.est.needs_probe("p1", self.clock()))  # 有新鲜连接样本

    def test_slow_reader_does_not_pollute_rtt_score(self):
        # 融合策略只用 rtt（TTFB），total_dur 再大也不影响链路评分
        self.est.record(make_sample("p1", 0.0, 0.03, total_dur=0.9, ttl=2.0))
        self.est.record(make_sample("p2", 0.0, 0.08, total_dur=0.08, ttl=2.0))
        self.assertLess(self.est.score("p1", 0.0), self.est.score("p2", 0.0))

    def test_probe_and_connect_fusion(self):
        # 探测样本与连接样本共同决定评分，更新的样本把评分向自己拉近
        self.est.record(make_sample("p1", 0.0, 0.10, source=SOURCE_PROBE, ttl=3.0))
        s1 = self.est.score("p1", 0.5)
        self.est.record(make_sample("p1", 0.5, 0.04, source=SOURCE_CONNECT, ttl=2.0))
        s2 = self.est.score("p1", 0.5)
        self.assertLess(s2, s1)


class TestBaseline(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.est = BaselineEstimator(probe_interval=2.5)

    def test_stale_low_latency_lingers(self):
        # 朴素策略没有 TTL：过时的低时延 EWMA 永远返回分数
        self.est.record(make_sample("p1", 0.0, 0.01, total_dur=0.01))
        self.est.record(make_sample("p2", 0.0, 0.10, total_dur=0.10))
        self.clock.advance(60.0)
        s1 = self.est.score("p1", self.clock())
        s2 = self.est.score("p2", self.clock())
        self.assertIsNotNone(s1)
        self.assertLess(s1, s2)  # 一个小时前的印象仍在主导选择
        self.assertFalse(self.est.is_unknown("p1", self.clock()))  # 从不按需补探

    def test_slow_reader_pollutes_total_duration(self):
        # 朴素策略把含慢读停顿的 total_dur 当链路延迟 -> 好路径被误判
        for _ in range(5):
            self.est.record(make_sample("p1", 0.0, 0.03, total_dur=0.9))
        for _ in range(5):
            self.est.record(make_sample("p2", 0.0, 0.08, total_dur=0.08))
        self.assertGreater(self.est.score("p1", 0.0), self.est.score("p2", 0.0))

    def test_fixed_cadence_probe(self):
        self.assertTrue(self.est.needs_probe("p1", 0.0))
        self.est.note_probe_scheduled("p1", 0.0)
        self.clock.advance(2.0)
        self.assertFalse(self.est.needs_probe("p1", self.clock()))
        self.clock.advance(0.6)
        self.assertTrue(self.est.needs_probe("p1", self.clock()))
        # 即使持续有连接样本，固定周期探测照样触发（探测量浪费）
        self.est.record(make_sample("p1", self.clock(), 0.05))
        self.assertTrue(self.est.needs_probe("p1", self.clock()))


if __name__ == "__main__":
    unittest.main()
