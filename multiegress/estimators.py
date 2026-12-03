"""两种延迟估算策略。

策略 A —— BaselineEstimator（朴素做法）
  * 全部样本（探测 + 连接）做一个无限历史的 EWMA
  * 连接样本直接用 total_dur（含客户端读停顿），慢读者会污染出口评分
  * 没有有效期概念，旧的低时延长期留在 EWMA 里
  * 只按固定周期探测，请求路径上不做按需补探

策略 B —— TTLFusionEstimator（主动探测 + 连接结果 + 有效期融合）
  * 只保留有限窗口内的样本，评分时只看未过期（fresh）样本
  * 连接样本只取 rtt（TTFB 链路信号），客户端读不动不计入链路质量
  * 过期路径不允许凭老分数被选中；没有任何有效样本的路径标记为 unknown，
    由分配器触发按需探测后再决策
  * 后台探测自适应：已有新鲜连接样本的路径少探或不探，空闲/过期路径优先补探
"""

from __future__ import annotations

from collections import deque

from .samples import (
    FAILURE_PENALTY,
    SOURCE_CONNECT,
    SOURCE_PROBE,
    Sample,
)


class BaseEstimator:
    name = "base"

    def record(self, sample: Sample) -> None:
        raise NotImplementedError

    def score(self, path: str, now: float) -> float | None:
        """返回该出口当前的延迟评分，越小越好；None 表示未知。"""
        raise NotImplementedError

    def needs_probe(self, path: str, now: float) -> bool:
        """后台探测循环询问：这个出口现在该不该补探？"""
        raise NotImplementedError

    def is_unknown(self, path: str, now: float) -> bool:
        """该出口是否缺少可用于决策的有效样本（需要按需探测）。"""
        raise NotImplementedError

    def note_probe_scheduled(self, path: str, now: float) -> None:
        """记录一次探测已安排，避免重复触发。"""
        raise NotImplementedError


class BaselineEstimator(BaseEstimator):
    """策略 A：无 TTL 的全局 EWMA，慢读污染、固定周期探测。"""

    name = "baseline-ewma"

    def __init__(
        self,
        alpha: float = 0.15,
        probe_interval: float = 4.0,
        ewma_init: float = 0.2,
    ) -> None:
        self.alpha = alpha
        self.probe_interval = probe_interval
        self._ewma: dict[str, float] = {}
        self._last_probe: dict[str, float] = {}
        self._last_seen: dict[str, float] = {}
        self._ewma_init = ewma_init

    def _latency_of(self, sample: Sample) -> float:
        # 朴素策略：真实连接用整个请求时长，客户端读得慢会被算到链路头上
        if sample.source == SOURCE_CONNECT and sample.total_dur is not None:
            return sample.total_dur if sample.success else FAILURE_PENALTY
        return sample.rtt

    def record(self, sample: Sample) -> None:
        value = self._latency_of(sample)
        old = self._ewma.get(sample.path)
        if old is None:
            # 用一个保守初值冷启动，避免首个样本（尤其失败样本）一锤定音
            self._ewma[sample.path] = (1 - self.alpha) * self._ewma_init + self.alpha * value
        else:
            self._ewma[sample.path] = (1 - self.alpha) * old + self.alpha * value
        self._last_seen[sample.path] = sample.ts

    def score(self, path: str, now: float) -> float | None:
        # 没有 TTL：哪怕样本已经过时，EWMA 分数照样参与选择
        return self._ewma.get(path)

    def needs_probe(self, path: str, now: float) -> bool:
        last = self._last_probe.get(path)
        if last is None:
            return True
        return now - last >= self.probe_interval

    def is_unknown(self, path: str, now: float) -> bool:
        # 朴素策略从不认为路径"未知"——老 EWMA 永远有效，因此从不按需补探
        return False

    def note_probe_scheduled(self, path: str, now: float) -> None:
        self._last_probe[path] = now


class TTLFusionEstimator(BaseEstimator):
    """策略 B：有效期门控 + TTFB 信号 + 探测/连接融合。"""

    name = "ttl-fusion"

    def __init__(
        self,
        probe_ttl: float = 3.0,
        connect_ttl: float = 2.0,
        failure_ttl: float = 0.8,
        probe_interval: float = 4.0,
        max_samples: int = 64,
    ) -> None:
        self.probe_ttl = probe_ttl
        self.connect_ttl = connect_ttl
        self.failure_ttl = failure_ttl
        self.probe_interval = probe_interval
        self.max_samples = max_samples
        self._samples: dict[str, deque[Sample]] = {}
        self._last_probe: dict[str, float] = {}

    def record(self, sample: Sample) -> None:
        dq = self._samples.setdefault(sample.path, deque(maxlen=self.max_samples))
        dq.append(sample)

    def _fresh(self, path: str, now: float) -> list[Sample]:
        dq = self._samples.get(path)
        if not dq:
            return []
        return [s for s in dq if s.is_fresh(now)]

    def score(self, path: str, now: float) -> float | None:
        fresh = self._fresh(path, now)
        if not fresh:
            return None  # 全部过期：不允许拿老印象参与选择
        # 只有失败证据的出口视为未知：不能拿惩罚分把它当"慢但可用"排名，
        # 应排除出选择并等待一次成功探测证明恢复（全失败时由分配器轮询兜底）。
        if not any(s.success for s in fresh):
            return None
        # 越新的样本权重越大；连接样本与探测样本等权参与，
        # 二者按各自的有效期自然完成"融合"——连接流量大时探测自动退居其次。
        weight_sum = 0.0
        acc = 0.0
        for s in fresh:
            remaining = max(0.0, s.ttl - s.age(now))
            w = 0.5 + remaining  # 剩余有效期越多越可信，下限 0.5 保证刚过期边缘仍平滑
            acc += s.rtt * w
            weight_sum += w
        return acc / weight_sum

    def is_unknown(self, path: str, now: float) -> bool:
        return self.score(path, now) is None

    def needs_probe(self, path: str, now: float) -> bool:
        last = self._last_probe.get(path)
        if last is None:
            return True
        if now - last < self.probe_interval:
            return False
        # 自适应：只在没有新鲜连接样本（空闲路径 / 样本即将或已经失效）时补探。
        # 流量充足的路径由真实连接持续喂样本，不再浪费探测。
        fresh_connect = any(
            s.is_fresh(now) and s.source == SOURCE_CONNECT
            for s in self._samples.get(path, ())
        )
        return not fresh_connect

    def note_probe_scheduled(self, path: str, now: float) -> None:
        self._last_probe[path] = now


def build_estimator(kind: str, **kwargs) -> BaseEstimator:
    if kind == "baseline":
        return BaselineEstimator(**kwargs)
    if kind == "fusion":
        return TTLFusionEstimator(**kwargs)
    raise ValueError(f"unknown estimator kind: {kind!r}")
