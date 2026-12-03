"""多本地网络出口连接分配器。

核心组件：
- samples:     观测样本（主动探测 / 真实连接结果，带有效期）
- estimators:  两种延迟估算策略（朴素 EWMA 与 TTL 融合）
- allocator:   出口选择 + 按需/后台主动探测
- prober:      探测函数工厂
- harness:     基于真实 loopback TCP 连接的可变延迟实验台
"""

from .samples import Sample, FAILURE_PENALTY
from .estimators import BaselineEstimator, TTLFusionEstimator, build_estimator
from .allocator import ConnectionAllocator

__all__ = [
    "Sample",
    "FAILURE_PENALTY",
    "BaselineEstimator",
    "TTLFusionEstimator",
    "build_estimator",
    "ConnectionAllocator",
]
