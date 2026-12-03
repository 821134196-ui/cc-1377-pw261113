"""基于真实 loopback TCP 连接的实验台。

拓扑： client -> [PathProxy × N（模拟 N 个本地网络出口）] -> OriginServer

每个 PathProxy 是一个真实监听的 asyncio TCP 服务，在转发第一个数据块前
按 DelayModel 注入可变延迟，从而用真实 socket、真实事件循环产生 RTT 样本，
而不是用数学公式假装测了一次连接。
"""

from .delay_model import DelayModel, Step
from .origin import OriginServer
from .path_proxy import PathProxy, PathProxySet
from .client import request_once, RequestOutcome

__all__ = [
    "DelayModel",
    "Step",
    "OriginServer",
    "PathProxy",
    "PathProxySet",
    "request_once",
    "RequestOutcome",
]
