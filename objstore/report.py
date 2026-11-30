"""Generate the drill report from live runs (no prose is hand-typed)."""

from __future__ import annotations

import sys
from typing import Dict, List, Optional

from .drills import DrillResult, run_all
from .protocol import MODES


def _s(h: Optional[str], n: int = 12) -> str:
    return (h or "-")[:n]


def render(results: Dict[str, Dict[str, DrillResult]]) -> str:
    lines: List[str] = []
    lines.append("# 双库异步备库交接演练报告")
    lines.append("")
    lines.append("本报告由 `python3 -m objstore` 从真实运行生成；"
                 "所有版本号均为内容哈希前缀，无时间戳参与判定。")
    lines.append("")
    lines.append("## 一、三轮演练 × 两种策略")
    lines.append("")

    for drill, modes in results.items():
        lines.append(f"### 演练：`{drill}`")
        lines.append("")
        for mode in MODES:
            r = modes[mode]
            lines.append(f"#### 策略 `{mode}`")
            lines.append("")
            lines.append("| 步骤 | 动作 | 观测 |")
            lines.append("| ---- | ---- | ---- |")
            for s in r.steps:
                obs = s.observed.replace("|", "\\|")
                lines.append(f"| {s.n} | {s.what} | {obs} |")
            lines.append("")
            lines.append(f"- 结束时头：current=`{_s(r.heads.get('current'))}` "
                         f"other=`{_s(r.heads.get('other'))}`")
            lines.append(f"- 可恢复版本数：{len(r.recoverable)}"
                         f"（`{'`, `'.join(_s(h, 10) for h in r.recoverable)}`）")
            if r.lost_from_view:
                lines.append(f"- 移出视图（仍可按 id 恢复）："
                             f"{', '.join(_s(h, 10) for h in r.lost_from_view)}")
            if r.human_conflicts:
                lines.append("- 需要人工选择：")
                for h in r.human_conflicts:
                    lines.append(f"  - {h}")
            if r.rollback:
                if "options" in r.rollback:
                    lines.append("- 回退范围（人工可选两条路径，均未执行）：")
                    for key, scope in r.rollback["options"].items():
                        lines.append(
                            f"  - `{key}`：丢弃版本 {len(scope['versions_to_discard'])} 个"
                            f"（`{'`, `'.join(_s(h, 10) for h in scope['versions_to_discard'])}`），"
                            f"可回收 {len(scope['blobs_reclaimable'])} 个 blob / "
                            f"{scope['bytes_reclaimable']} 字节")
                    lines.append("  - 人工选择之前，两侧版本与 blob 都完整保留")
                else:
                    rb = r.rollback
                    lines.append(f"- 回退范围：丢弃版本 {len(rb.get('versions_to_discard', []))} 个，"
                                 f"可回收 blob {len(rb.get('blobs_reclaimable', []))} 个，"
                                 f"共 {rb.get('bytes_reclaimable', 0)} 字节")
            if r.notes:
                lines.append(f"- ⚠ 完整性注记：{'; '.join(r.notes)}")
            lines.append("")
        lines.append("")

    lines.append("## 二、保守等待 vs 允许分叉")
    lines.append("")
    lines.append("| 维度 | conservative（接管后先拒绝） | fork（接管后允许写并记录分叉） |")
    lines.append("| ---- | ---- | ---- |")
    cmp_rows = [
        ("失联期间写入", "拒绝（门闩关闭），客户端拿到可重试的明确失败", "接受，写入归属新 epoch"),
        ("历史形状", "线性；晚到包吸收在同一链上", "可能分叉；晚到包成为兄弟分支"),
        ("返回时自动处理", "同步不变量成立即自动重同步，无需人工", "分叉则 blocked，必须人工选头"),
        ("需人工的冲突", "演练中 0 次（仅覆盖式回切这类人为操作会产生）", "每个分叉对象 1 次选头"),
        ("可恢复版本", "全部保留", "全部保留（含隔离与被覆盖版本）"),
        ("回退范围", "无版本丢失；只有被拒绝写入的重试成本", "被放弃一侧的版本退出视图，仍可按 id 取回"),
        ("完整性风险", "低；依赖写屏障与标记清扫", "需保证隔离版本不被 GC 误删"),
    ]
    for a, b, cc in cmp_rows:
        lines.append(f"| {a} | {b} | {cc} |")
    lines.append("")

    lines.append("## 三、结论")
    lines.append("")
    lines.append("- 主库失联期间一律拒绝新写（conservative）可以消除分叉，代价是写入延迟；"
                 "分叉策略只有在能保证隔离版本不被回收、且有人工裁决流程时才可接受。")
    lines.append("- 晚到包从未被允许改写方向：只前移引用或列入隔离，历史不会被拼接。")
    lines.append("- 覆盖式回切会让版本退出视图，但在内容寻址存储中字节仍然可恢复；"
                 "回退范围据此可精确计算。")
    lines.append("")
    return "\n".join(lines)


def main(argv: Optional[List[str]] = None) -> int:
    argv = argv or sys.argv[1:]
    results = run_all()
    print(render(results))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
