"""观测样本与共享常量。

关键区分：
- rtt:       链路信号（连接建立 + 首字节往返 TTFB），只反映网络出口质量
- total_dur: 整个请求生命周期，包含客户端读得慢造成的停顿，不能当作链路延迟

样本带 ttl（有效期），过期样本是否参与决策由估算策略自己决定。
"""

from dataclasses import dataclass

# 失败样本的惩罚延迟（秒）。两种策略共用同一把尺子，保证对比公平。
FAILURE_PENALTY = 0.5

SOURCE_PROBE = "probe"
SOURCE_CONNECT = "connect"


@dataclass(frozen=True)
class Sample:
    path: str
    ts: float          # 产生时刻（单调时钟）
    rtt: float         # 链路信号：TTFB 往返时延；失败时为 FAILURE_PENALTY
    success: bool
    source: str        # SOURCE_PROBE / SOURCE_CONNECT
    ttl: float         # 有效期（秒）
    total_dur: float | None = None  # 仅真实连接样本有：含客户端读停顿的总时长

    def is_fresh(self, now: float) -> bool:
        return now - self.ts <= self.ttl

    def age(self, now: float) -> float:
        return now - self.ts
