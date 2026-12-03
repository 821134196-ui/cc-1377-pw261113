"""实验入口：两种估算策略 × 五个场景，输出探测量与选择错误对比。

用法：
    python -m experiment.main            # 跑全部场景
    python -m experiment.main --csv out  # 同时写 CSV
    python -m experiment.main --quick    # 快速冒烟（时长减半）
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import os

from .runner import run_scenario
from .scenarios import ALL_SCENARIOS

STRATEGIES = ["baseline", "fusion"]
STRATEGY_TITLE = {
    "baseline": "朴素EWMA(无TTL/总时长/固定探测)",
    "fusion": "TTL融合(有效期/TTFB/自适应探测)",
}


def _print_table(rows: list[dict]) -> None:
    headers = [
        "场景", "策略", "请求数", "选择错误", "错误率",
        "主动探测", "连接失败", "恢复后选对耗时(s)", "出口选择分布",
    ]
    width = [8, 30, 7, 8, 8, 8, 8, 18, 22]
    line = "  ".join(h.ljust(w) for h, w in zip(headers, width))
    print(line)
    print("-" * len(line))
    for r in rows:
        cells = [
            r["scenario"], r["strategy"], str(r["requests"]),
            str(r["selection_errors"]), f"{r['error_rate']:.1%}",
            str(r["probes"]), str(r["connection_failures"]),
            "-" if r["recovery_correct_delay"] is None
            else f"{r['recovery_correct_delay']:.2f}",
            ",".join(f"{k}:{v}" for k, v in sorted(r["selections"].items())),
        ]
        print("  ".join(c.ljust(w) for c, w in zip(cells, width)))


async def main_async(quick: bool, csv_dir: str | None) -> None:
    rows: list[dict] = []
    for factory in ALL_SCENARIOS:
        scenario = factory()
        if quick:
            scenario.duration = max(4.0, scenario.duration / 2)
        # 固定决策点数量：消除事件循环调度漂移造成的请求数差异，
        # 让两种策略的错误率与探测量在同一基线上对比。
        max_requests = int(scenario.duration / scenario.interval * 0.8)
        print(f"\n=== 场景 {scenario.name}: {scenario.description} ===")
        for strategy in STRATEGIES:
            # 每轮重建场景模型，保证两种策略面对的随机序列完全一致
            stats = await run_scenario(factory(), strategy, max_requests=max_requests)
            row = {
                "scenario": stats.scenario,
                "strategy": STRATEGY_TITLE[strategy],
                "requests": stats.requests,
                "selection_errors": stats.selection_errors,
                "error_rate": stats.error_rate,
                "probes": stats.probes,
                "connection_failures": stats.connection_failures,
                "recovery_correct_delay": stats.recovery_correct_delay,
                "selections": stats.selections,
            }
            rows.append(row)
            print(
                f"  {STRATEGY_TITLE[strategy]:<32} "
                f"错误 {stats.selection_errors:>3}/{stats.requests:<3} "
                f"探测 {stats.probes:>3} 次  "
                f"失败 {stats.connection_failures:>2} 次"
                + (
                    f"  恢复选对耗时 {stats.recovery_correct_delay:.2f}s"
                    if stats.recovery_correct_delay is not None else ""
                )
            )

    print("\n========== 汇总表 ==========")
    _print_table(rows)

    if csv_dir:
        os.makedirs(csv_dir, exist_ok=True)
        path = os.path.join(csv_dir, "results.csv")
        with open(path, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow([
                "scenario", "strategy", "requests", "selection_errors",
                "error_rate", "probes", "connection_failures",
                "recovery_correct_delay", "selections",
            ])
            for r in rows:
                w.writerow([
                    r["scenario"], r["strategy"], r["requests"],
                    r["selection_errors"], f"{r['error_rate']:.4f}",
                    r["probes"], r["connection_failures"],
                    "" if r["recovery_correct_delay"] is None
                    else f"{r['recovery_correct_delay']:.3f}",
                    ";".join(f"{k}:{v}" for k, v in sorted(r["selections"].items())),
                ])
        print(f"\nCSV 已写入 {path}")


def main() -> None:
    parser = argparse.ArgumentParser(description="多出口连接分配器对比实验")
    parser.add_argument("--csv", default=None, help="CSV 输出目录")
    parser.add_argument("--quick", action="store_true", help="快速冒烟运行")
    args = parser.parse_args()
    asyncio.run(main_async(quick=args.quick, csv_dir=args.csv))


if __name__ == "__main__":
    main()
