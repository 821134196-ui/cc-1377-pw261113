"""实验场景定义。

五个场景各自对准一个论点：
1. idle_recovery   空闲路径没有新样本后恢复——TTL 过期 + 按需探测 vs 老 EWMA 长期残留
2. sample_missing  路径下线导致样本缺失后恢复——失败短 TTL 快速再评估
3. slow_reader     客户端读不动污染 total_dur——TTFB 信号免疫 vs 朴素策略误伤好路径
4. cold_start      全部路径无样本——并行按需探测的首跳正确率
5. steady_state    长时间均衡流量——两种策略的探测量与错误次数正面对比
"""

from __future__ import annotations

from dataclasses import dataclass, field

from harness.delay_model import DelayModel, Step


@dataclass
class Scenario:
    name: str
    description: str
    duration: float
    interval: float                       # 请求间隔（秒）
    models: dict[str, DelayModel]
    slow_read_paths: set[str] = field(default_factory=set)
    slow_read_prob: float = 0.0
    slow_read_start: float = 0.0          # 慢读现象从何时开始
    pause_window: tuple[float, float] | None = None  # 全局停发请求的窗口
    seed: int = 7


def idle_recovery() -> Scenario:
    # p1 平时最快；前 6 秒有流量后进入长静默（pause 6~18s）。
    # 静默最后一刻（17s，晚于最后一轮周期探测）p1 悄悄劣化、p2 变成最优。
    # 恢复流量时：
    # 朴素策略的老 EWMA 仍记着 p1 的低时延 -> 连续误选，等新样本慢慢拉回；
    # 融合策略样本已过期 -> 先按需探测再选择，不拿过时印象下注。
    return Scenario(
        name="idle_recovery",
        description="空闲路径静默期劣化，恢复流量后的选择修正速度",
        duration=20.0,
        interval=0.2,
        pause_window=(6.0, 18.0),
        models={
            "p1": DelayModel("p1", base=0.03, seed=11, steps=[Step(at=17.0, delta=0.10)]),
            "p2": DelayModel("p2", base=0.08, seed=22),
            "p3": DelayModel("p3", base=0.12, seed=33),
        },
    )


def sample_missing() -> Scenario:
    # p1 最优但在 6~11s 下线：样本来源完全中断；恢复后看重新收敛速度。
    return Scenario(
        name="sample_missing",
        description="最优路径下线（样本缺失）后恢复，失败样本的有效期处理",
        duration=18.0,
        interval=0.2,
        models={
            "p1": DelayModel("p1", base=0.03, seed=44, down_windows=[(6.0, 11.0)]),
            "p2": DelayModel("p2", base=0.08, seed=55),
            "p3": DelayModel("p3", base=0.11, seed=66),
        },
    )


def slow_reader() -> Scenario:
    # p1 链路始终最快，但一半请求发生客户端慢读。
    # 朴素策略把 total_dur 当链路延迟 -> 误判 p1 慢；融合策略只看 TTFB。
    return Scenario(
        name="slow_reader",
        description="客户端读不动拉长总时长，检验 TTFB 信号与总时长信号的抗污染能力",
        duration=16.0,
        interval=0.2,
        slow_read_paths={"p1"},
        slow_read_prob=0.5,
        slow_read_start=4.0,
        models={
            "p1": DelayModel("p1", base=0.03, seed=77),
            "p2": DelayModel("p2", base=0.08, seed=88),
            "p3": DelayModel("p3", base=0.12, seed=99),
        },
    )


def cold_start() -> Scenario:
    return Scenario(
        name="cold_start",
        description="启动时所有路径无样本，首跳选择质量与冷启动探测量",
        duration=6.0,
        interval=0.25,
        models={
            "p1": DelayModel("p1", base=0.12, seed=101),
            "p2": DelayModel("p2", base=0.04, seed=202),
            "p3": DelayModel("p3", base=0.08, seed=303),
        },
    )


def steady_state() -> Scenario:
    # 中途一次阶跃：p2 从最差变成最好，考察持续流量下的跟踪与探测量。
    return Scenario(
        name="steady_state",
        description="稳态流量中的阶跃切换，对比探测量与选择错误次数",
        duration=24.0,
        interval=0.15,
        models={
            "p1": DelayModel("p1", base=0.06, seed=404),
            "p2": DelayModel("p2", base=0.12, seed=505, steps=[Step(at=12.0, delta=-0.09)]),
            "p3": DelayModel("p3", base=0.09, seed=606),
        },
    )


ALL_SCENARIOS = [idle_recovery, sample_missing, slow_reader, cold_start, steady_state]
