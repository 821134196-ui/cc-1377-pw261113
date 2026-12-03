"""单条出口路径的可变延迟模型。

延迟 = 基准值 + 随机游走（带均值回复）+ 阶跃事件 + 高斯抖动
另支持下线窗口（窗口内该出口直接拒绝连接，模拟链路中断）。

模型完全由种子驱动，实验台与"真值预言机"共用同一实例，
保证两种策略面对的延迟序列逐毫秒一致、可复现。
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class Step:
    at: float          # 生效时刻（相对实验起点，秒）
    delta: float       # 基准延迟的阶跃量，可正可负


@dataclass
class DelayModel:
    name: str
    base: float
    seed: int = 0
    walk_sigma: float = 0.004          # 每拍随机游走标准差（秒）
    mean_revert: float = 0.05          # 向基准回复的强度
    jitter_sigma: float = 0.002        # 每次连接的高斯抖动
    steps: list[Step] = field(default_factory=list)
    down_windows: list[tuple[float, float]] = field(default_factory=list)
    walk_dt: float = 0.1

    def __post_init__(self) -> None:
        import random

        self._rng = random.Random(self.seed)
        self._walk_rng = random.Random(self.seed ^ 0x9E3779B9)
        self._t = 0.0
        self._walk = 0.0
        self._step_offset = 0.0
        self._applied: set[int] = set()

    def _advance_to(self, t: float) -> None:
        while self._t + self.walk_dt <= t:
            self._t += self.walk_dt
            self._walk = (1 - self.mean_revert) * self._walk + (
                self._walk_rng.gauss(0.0, self.walk_sigma)
            )
        for i, st in enumerate(self.steps):
            if st.at <= t and i not in self._applied:
                self._step_offset += st.delta
                self._applied.add(i)

    def is_down(self, t: float) -> bool:
        return any(lo <= t < hi for lo, hi in self.down_windows)

    def current_latency(self, t: float) -> float:
        """不含单次抖动的当前真实链路延迟（供真值预言机使用）。"""
        self._advance_to(t)
        return max(0.0, self.base + self._step_offset + self._walk)

    def sample_latency(self, t: float) -> float:
        """一次真实连接经历的延迟（在真值之上叠加该连接专属抖动）。"""
        return max(0.0, self.current_latency(t) + self._rng.gauss(0.0, self.jitter_sigma))
