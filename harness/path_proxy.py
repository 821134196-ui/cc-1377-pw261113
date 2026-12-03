"""出口代理：每个实例代表一个本地网络出口。

行为：
- 对外是真实 TCP 监听端口，客户端/探测器像连真实出口一样连进来
- 下线窗口内直接关闭新连接（模拟链路中断 -> 连接失败样本）
- 在线时把第一个数据块延迟 DelayModel 给出的可变时间后再转发给源站，
  随后双向透明转发；因此连接的 TTFB 真实承载了该出口的瞬时延迟
"""

from __future__ import annotations

import asyncio

from .delay_model import DelayModel


class PathProxy:
    def __init__(
        self,
        path: str,
        model: DelayModel,
        origin_host: str,
        origin_port: int,
        host: str = "127.0.0.1",
        clock=__import__("time").monotonic,
    ) -> None:
        self.path = path
        self.model = model
        self.origin_host = origin_host
        self.origin_port = origin_port
        self.host = host
        self._clock = clock
        self.t0 = self._clock()
        self.port: int | None = None
        self._server: asyncio.AbstractServer | None = None

    async def start(self) -> int:
        self._server = await asyncio.start_server(self._handle, self.host, 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self.port

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        now = self._clock() - self.t0
        if self.model.is_down(now):
            # 链路中断：拒绝新连接
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass
            return
        try:
            first = await reader.readline()
            if not first:
                return
            delay = self.model.sample_latency(now)
            await asyncio.sleep(delay)  # 注入该出口的可变链路延迟

            up_reader, up_writer = await asyncio.open_connection(
                self.origin_host, self.origin_port
            )
            up_writer.write(first)
            await up_writer.drain()

            await asyncio.gather(
                self._relay(reader, up_writer),
                self._relay(up_reader, writer),
            )
        except (ConnectionError, asyncio.IncompleteReadError, OSError):
            pass
        finally:
            for w in (writer,):
                try:
                    w.close()
                    await w.wait_closed()
                except OSError:
                    pass

    @staticmethod
    async def _relay(src: asyncio.StreamReader, dst: asyncio.StreamWriter) -> None:
        try:
            while True:
                data = await src.read(4096)
                if not data:
                    break
                dst.write(data)
                await dst.drain()
        except (ConnectionError, OSError):
            pass
        finally:
            try:
                dst.close()
            except OSError:
                pass


class PathProxySet:
    """一组出口代理的便捷管理器，同时给出 path -> 端口的探测目标表。"""

    def __init__(self, models: dict[str, DelayModel], origin_host: str, origin_port: int):
        self.proxies = {
            p: PathProxy(p, m, origin_host, origin_port) for p, m in models.items()
        }

    async def start(self) -> dict[str, int]:
        ports = {}
        for p, proxy in self.proxies.items():
            ports[p] = await proxy.start()
        return ports

    async def stop(self) -> None:
        for proxy in self.proxies.values():
            await proxy.stop()
